package io.sirix.budget;

import io.sirix.access.trx.node.xml.InternalXmlNodeTrx;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.diff.importing.ImportFixture;
import io.sirix.settings.VersioningType;
import io.sirix.spec.Verifies;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * JAPI-309, clauses 4 and 5: the size of the edit script and the number of values an import reads.
 * The script is counted at the writer, the values at the cursor of the new document. What an import
 * allocates is measured in a clean JVM by {@link ImportAllocationBudgetTest}.
 */
@Verifies("JAPI-309")
final class ImportWorkBudgetTest {

  private static final int ENTRIES = 200;

  @TempDir
  private Path directory;

  /** Calls by kind of operation. */
  private static final class Calls {
    private final Map<String, Integer> changes = new TreeMap<>();

    private int valuesRead;

    private <T extends NodeReadOnlyTrx> T count(final Class<T> type, final T cursor) {
      return type.cast(
          Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, (proxy, method, arguments) -> {
            final String name = method.getName();
            for (final String change : List.of("insert", "copySubtree", "moveSubtree", "remove", "setValue",
                "setString", "setNumber", "setBoolean", "setObjectKeyName")) {
              if (name.startsWith(change)) {
                changes.merge(change, 1, Integer::sum);
              }
            }
            if (name.equals("getValue") || name.equals("getNumberValue")) {
              valuesRead++;
            }
            try {
              final Object result = method.invoke(cursor, arguments);
              return result == cursor
                  ? proxy
                  : result;
            } catch (final InvocationTargetException e) {
              throw e.getCause();
            }
          }));
    }
  }

  private Calls load(final boolean xml, final List<String> stored, final List<String> imported) {
    return loadDocuments(xml, list(xml, stored), list(xml, imported));
  }

  private Calls loadDocuments(final boolean xml, final String stored, final String imported) {
    final Calls calls = new Calls();
    if (xml) {
      ImportFixture.xml(directory, VersioningType.SLIDING_SNAPSHOT, stored, imported,
          writer -> calls.count(InternalXmlNodeTrx.class, (InternalXmlNodeTrx) writer),
          reader -> calls.count(XmlNodeReadOnlyTrx.class, reader));
    } else {
      ImportFixture.json(directory, VersioningType.SLIDING_SNAPSHOT, stored, imported,
          writer -> calls.count(JsonNodeTrx.class, writer), reader -> calls.count(JsonNodeReadOnlyTrx.class, reader));
    }
    return calls;
  }

  static String list(final boolean xml, final List<String> texts) {
    return xml
        ? texts.stream().map(text -> "<p>" + text + "</p>").collect(Collectors.joining("", "<l>", "</l>"))
        : texts.stream().map(text -> '"' + text + '"').collect(Collectors.joining(",", "[", "]"));
  }

  static List<String> texts(final int count) {
    final Random random = new Random(7);
    return IntStream.range(0, count)
                    .mapToObj(i -> i + random.ints(8, 0, 500)
                                             .mapToObj(word -> " w" + Integer.toString(word, 26))
                                             .collect(Collectors.joining()))
                    .collect(Collectors.toCollection(ArrayList::new));
  }

  /** The script holds what changed and nothing else. */
  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void theScriptHoldsOneOperationForOneChange(final boolean xml) {
    final List<String> stored = texts(ENTRIES);
    assertEquals(Map.of(), load(xml, stored, stored).changes, "the same document");

    final List<String> front = new ArrayList<>(stored);
    front.addFirst("a new entry");
    assertEquals(Map.of(xml
        ? "copySubtree"
        : "insert", 1), load(xml, stored, front).changes, "an entry in front");

    final List<String> changed = new ArrayList<>(stored);
    changed.set(ENTRIES / 2, stored.get(ENTRIES / 2).replaceFirst(" \\S+", " other"));
    assertEquals(Map.of(xml
        ? "setValue"
        : "setString", 1), load(xml, stored, changed).changes, "one changed word");

    final List<String> moved = new ArrayList<>(stored);
    moved.add(ENTRIES - 3, moved.remove(5));
    assertEquals(Map.of("moveSubtree", 1), load(xml, stored, moved).changes, "a moved entry");

    final List<String> removed = new ArrayList<>(stored);
    removed.remove(ENTRIES / 2);
    assertEquals(Map.of("remove", 1), load(xml, stored, removed).changes, "a removed entry");
  }

  /**
   * One changed entry alone is decided by its place, without a look at its words. In JSON each value
   * is read once for its hash and once for the update, in both documents.
   */
  @Test
  void theOnlyChangedEntryIsNotReadForItsWords() {
    final List<String> stored = texts(ENTRIES);
    final List<String> changed = new ArrayList<>(stored);
    changed.set(ENTRIES / 2, "no");

    assertEquals(4 * ENTRIES, load(false, stored, changed).valuesRead);
  }

  /** Attributes and namespace declarations that did not change are left alone. */
  @ParameterizedTest
  @CsvSource(delimiter = ';', value = {
      // the same, one other value, one other name, one more and one less
      "xmlns:n='u' xmlns:m='v' a='1' b='2'; xmlns:n='u' xmlns:m='v' a='1' b='2'; ",
      "a='1' b='2'; a='1' b='3'; setValue=1", "a='1' b='2'; a='1' c='2'; insert=1 remove=1",
      "a='1'; a='1' b='2'; insert=1", "a='1' b='2'; b='2'; remove=1",
      "xmlns:n='u' xmlns:m='v'; xmlns:n='u' xmlns:m='w'; insert=1 remove=1",
      "xmlns:n='u' xmlns:m='v'; xmlns:n='u'; remove=1", "xmlns:n='u'; xmlns:n='u' xmlns:m='v'; insert=1"})
  void theScriptChangesOnlyTheAttributesThatChanged(final String stored, final String imported,
      final @Nullable String changes) {
    final Map<String, Integer> expected = new TreeMap<>();
    if (changes != null) {
      for (final String change : changes.split(" ")) {
        expected.put(change.split("=")[0], Integer.parseInt(change.split("=")[1]));
      }
    }
    assertEquals(expected, attributeCalls(stored, imported));
  }

  private Map<String, Integer> attributeCalls(final String stored, final String imported) {
    return loadDocuments(true, "<l " + stored.replace('\'', '"') + "><p>duty</p></l>",
        "<l " + imported.replace('\'', '"') + "><p>duty</p></l>").changes;
  }

  /** Entries in another order: all stay that can stay, which is the longest part already in order. */
  @ParameterizedTest
  @CsvSource({"true, 10", "false, 10", "true, 200", "false, 200"})
  void theScriptMovesAsFewEntriesAsPossible(final boolean xml, final int entries) {
    final List<String> stored = texts(entries);
    for (int seed = 0; seed < 5; seed++) {
      final List<String> shuffled = new ArrayList<>(stored);
      Collections.shuffle(shuffled, new Random(seed));

      assertEquals(Map.of("moveSubtree", entries - longestInOrder(stored, shuffled)),
          load(xml, stored, shuffled).changes, "seed " + seed);
    }
  }

  private static int longestInOrder(final List<String> stored, final List<String> shuffled) {
    final int[] longest = new int[shuffled.size()];
    for (int i = 0; i < longest.length; i++) {
      for (int j = 0; j < i; j++) {
        if (stored.indexOf(shuffled.get(j)) < stored.indexOf(shuffled.get(i))) {
          longest[i] = Math.max(longest[i], longest[j]);
        }
      }
      longest[i]++;
    }
    return IntStream.of(longest).max().orElseThrow();
  }

  /**
   * Twice the entries, twice the values read. In each of the two documents a value is read once for
   * its hash and once for the update. A changed one is also read once for its words, among the other
   * entries. An XML text is the only one in its paragraph and needs no other look.
   */
  @ParameterizedTest
  @CsvSource({"true, false, 4", "false, false, 4", "true, true, 6", "false, true, 6"})
  void theNumberOfValuesReadGrowsWithTheDocument(final boolean xml, final boolean allChanged, final int reads) {
    for (final int entries : new int[] {ENTRIES, 2 * ENTRIES}) {
      final List<String> stored = texts(entries);
      final List<String> imported = allChanged
          ? stored.stream().map(text -> text + " other").collect(Collectors.toCollection(ArrayList::new))
          : new ArrayList<>(stored);
      Collections.shuffle(imported, new Random(3));
      assertEquals(reads * entries, load(xml, stored, imported).valuesRead, entries + " entries");
    }
  }
}
