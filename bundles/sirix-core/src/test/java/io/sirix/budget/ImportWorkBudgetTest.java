package io.sirix.budget;

import com.sun.management.ThreadMXBean;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.diff.importing.ImportFixture;
import io.sirix.settings.VersioningType;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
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
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * JAPI-309, clause 5: the size of the edit script, the number of values an import reads, and what
 * it allocates. The script is counted at the writer, the values at the cursor of the new document.
 */
@Isolated
final class ImportWorkBudgetTest {

  private static final int ENTRIES = 200;

  /**
   * Bytes for each node of the two documents, the read values included. Measured: about 600 for both
   * formats, compiled or not; an XML import of the same documents took 6,800 before JAPI-309.
   */
  private static final long BYTES_PER_NODE = 1_024;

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
    final Calls calls = new Calls();
    if (xml) {
      ImportFixture.xml(directory, VersioningType.SLIDING_SNAPSHOT, list(true, stored), list(true, imported),
          writer -> calls.count(XmlNodeTrx.class, writer), reader -> calls.count(XmlNodeReadOnlyTrx.class, reader));
    } else {
      ImportFixture.json(directory, VersioningType.SLIDING_SNAPSHOT, list(false, stored), list(false, imported),
          writer -> calls.count(JsonNodeTrx.class, writer), reader -> calls.count(JsonNodeReadOnlyTrx.class, reader));
    }
    return calls;
  }

  private static String list(final boolean xml, final List<String> texts) {
    return xml
        ? texts.stream().map(text -> "<p>" + text + "</p>").collect(Collectors.joining("", "<l>", "</l>"))
        : texts.stream().map(text -> '"' + text + '"').collect(Collectors.joining(",", "[", "]"));
  }

  private static List<String> texts(final int count) {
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
   * its hash and once for the update. A changed one is also read for its words: once among the other
   * entries, and an XML text once more among all texts, because the first time it stood for its
   * paragraph.
   */
  @ParameterizedTest
  @CsvSource({"true, false, 4", "false, false, 4", "true, true, 8", "false, true, 6"})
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

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  void anImportAllocatesABoundedNumberOfBytesForANode(final boolean xml) {
    final long small = allocated(xml, 4 * ENTRIES);
    final long large = allocated(xml, 8 * ENTRIES);
    final long nodes = (xml
        ? 2L
        : 1L) * 2 * 4 * ENTRIES;
    assertTrue((large - small) / nodes <= BYTES_PER_NODE, () -> (large - small) / nodes + " bytes for each node");
  }

  /**
   * The least of three imports of a document over an equal one, from the first read to the last
   * write.
   */
  private long allocated(final boolean xml, final int entries) {
    final List<String> texts = texts(entries);
    final ThreadMXBean bean = ZeroAllocationBudget.counter();
    final long thread = Thread.currentThread().threadId();
    long least = Long.MAX_VALUE;
    for (int i = 0; i < 3; i++) {
      final long[] start = new long[1];
      final long[] end = new long[1];
      if (xml) {
        ImportFixture.xml(directory, VersioningType.SLIDING_SNAPSHOT, list(true, texts), list(true, texts),
            UnaryOperator.identity(), reader -> atStart(bean, thread, start, reader),
            () -> end[0] = bean.getThreadAllocatedBytes(thread));
      } else {
        ImportFixture.json(directory, VersioningType.SLIDING_SNAPSHOT, list(false, texts), list(false, texts),
            UnaryOperator.identity(), reader -> atStart(bean, thread, start, reader),
            () -> end[0] = bean.getThreadAllocatedBytes(thread));
      }
      least = Math.min(least, end[0] - start[0]);
    }
    return least;
  }

  private static <T> T atStart(final ThreadMXBean bean, final long thread, final long[] start, final T reader) {
    start[0] = bean.getThreadAllocatedBytes(thread);
    return reader;
  }
}
