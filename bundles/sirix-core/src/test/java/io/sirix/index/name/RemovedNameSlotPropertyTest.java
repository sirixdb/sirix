package io.sirix.index.name;

import io.sirix.api.StorageEngineWriter;
import io.sirix.node.HashCountEntryNode;
import io.sirix.node.HashEntryNode;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.spec.Verifies;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.Example;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import org.mockito.Mockito;
import org.mockito.stubbing.Answer;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FMT-503: the entry of a removed name stays while the next key of the dictionary is in use. */
@Verifies("FMT-503")
final class RemovedNameSlotPropertyTest {

  /** Hash 2112 three times, then 2113 twice and 2114: chains that run into one another. */
  private static final List<String> NAMES = List.of("Aa", "BB", "C#", "Ab", "BC", "Ac");

  /** The largest hash, the last one before the key of "no name", that key itself, and 0. */
  private static final List<String> EDGES =
      List.of(named(Integer.MAX_VALUE), named(-2), named(-1), named(0), named(1), named(Integer.MIN_VALUE));

  private record Step(String name, boolean add) {
  }

  /** The records of a dictionary, held in a map in place of pages. */
  private static final class Records {
    private final Map<Long, DataRecord> stored = new TreeMap<>();
    private final StorageEngineWriter writer;

    Records() {
      final Answer<Object> answer = call -> switch (call.getMethod().getName()) {
        case "createRecord" -> {
          final DataRecord dataRecord = call.getArgument(0);
          stored.put(dataRecord.getNodeKey(), dataRecord);
          yield dataRecord;
        }
        case "prepareRecordForModification", "getRecord" -> stored.get(call.<Long>getArgument(0));
        case "removeRecord" -> {
          assertNotNull(stored.remove(call.<Long>getArgument(0)), "a record is removed once");
          yield null;
        }
        default -> throw new AssertionError(call.getMethod());
      };
      writer = Mockito.mock(StorageEngineWriter.class, Mockito.withSettings().stubOnly().defaultAnswer(answer));
    }

    long maximumKey() {
      return stored.keySet().stream().mapToLong(Long::longValue).max().orElse(0);
    }
  }

  @Provide
  Arbitrary<List<Step>> steps() {
    return Combinators.combine(Arbitraries.of(NAMES), Arbitraries.of(true, false)).as(Step::new).list().ofMaxSize(60);
  }

  @Provide
  Arbitrary<List<Step>> edgeSteps() {
    return Combinators.combine(Arbitraries.of(EDGES), Arbitraries.of(true, false)).as(Step::new).list().ofMaxSize(60);
  }

  @Property(tries = 400)
  void aNameKeepsOneKeyWhileItIsInUse(@ForAll("steps") final List<Step> steps) {
    check(steps);
  }

  @Property(tries = 400)
  void theSameHoldsWhereTheKeysWrapAround(@ForAll("edgeSteps") final List<Step> steps) {
    check(steps);
  }

  private static void check(final List<Step> steps) {
    final Records records = new Records();
    final Map<String, Integer> counts = new HashMap<>();
    final Map<String, Integer> keys = new HashMap<>();
    Names names = Names.getInstance(0);
    for (int i = 0; i < steps.size(); i++) {
      final Step step = steps.get(i);
      if (step.add()) {
        final int key = names.setName(step.name(), records.writer);
        assertEquals(keys.computeIfAbsent(step.name(), _ -> key), key, "one name has one key");
        counts.merge(step.name(), 1, Integer::sum);
      } else if (counts.containsKey(step.name())) {
        names.removeName(keys.get(step.name()), records.writer);
        if (counts.merge(step.name(), -1, Integer::sum) == 0) {
          counts.remove(step.name());
          keys.remove(step.name());
        }
      }
      if (i % 7 == 6) {
        final Names loaded = Names.fromStorage(records.writer, 0, records.maximumKey() + 1);
        assertTrue(loaded.contentEquals(
            Names.fromStorage(records.writer, 0, records.maximumKey() + 1, names.liveEntryNodeKeys())));
        names = loaded.setMaxNodeKey(records.maximumKey());
      }
      requireModel(names, counts, keys, records);
    }
  }

  private static void requireModel(final Names names, final Map<String, Integer> counts,
      final Map<String, Integer> keys, final Records records) {
    counts.forEach((name, count) -> {
      final int key = keys.get(name);
      assertNotEquals(-1, key);
      assertEquals(key, names.keyForName(name), name);
      assertEquals(name, names.getName(key));
      assertEquals(count.longValue(), names.getCount(key), name);
    });
    assertEquals(counts.size(), new HashSet<>(keys.values()).size(), "no key has two names");
    // What is stored: a count for each name in use, and an unused entry only in front of another entry.
    final Map<Integer, Long> stored = new HashMap<>();
    records.stored.values().forEach(recordNode -> {
      if (recordNode instanceof final HashEntryNode entry) {
        stored.put(entry.getKey(), ((HashCountEntryNode) records.stored.get(entry.getNodeKey() + 1)).getValue());
      }
    });
    assertEquals(2 * stored.size(), records.stored.size());
    stored.forEach((key, count) -> {
      if (count == 0) {
        final int next = key == Integer.MAX_VALUE || key == -2
            ? 0
            : key + 1;
        assertTrue(stored.containsKey(next), "an unused entry stands in front of a free key");
      }
    });
    assertEquals(counts.size(), stored.values().stream().filter(count -> count > 0).count(), "names in use");
  }

  @Example
  void aFreedKeyInFrontOfAnotherNameStaysTaken() {
    final Records records = new Records();
    final Names names = Names.getInstance(0);
    assertEquals(2112, names.setName("Aa", records.writer));
    assertEquals(2113, names.setName("BB", records.writer));
    names.removeName(2112, records.writer);

    assertEquals(4, records.stored.size());
    assertEquals(0, names.getCount(2112));
    assertEquals(2113, names.setName("BB", records.writer), "found behind the unused entry");
    assertEquals(2114, names.setName("C#", records.writer), "a removed name's key goes to no other name");
    assertEquals(2112, names.setName("Aa", records.writer), "the name comes back to its own key");
    assertEquals(1, names.getCount(2112));
  }

  /**
   * A key has one stored entry, also when an import gives the key of a removed name to another name.
   */
  @Example
  void anImportedNameReplacesTheUnusedEntryAtItsKey() {
    final Records records = new Records();
    final Names names = Names.getInstance(0);
    names.importName(2112, "Aa", records.writer);
    names.importName(2113, "BB", records.writer);
    names.removeName(2112, records.writer);

    names.importName(2112, "C#", records.writer);

    assertEquals(4, records.stored.size(), "nothing is left of the removed name");
    assertEquals("C#", names.getName(2112));
    assertEquals(1, names.getCount(2112));
    final Names loaded = Names.fromStorage(records.writer, 0, records.maximumKey() + 1);
    assertTrue(loaded.contentEquals(names));
    names.removeName(2113, records.writer);
    names.removeName(2112, records.writer);
    assertTrue(records.stored.isEmpty(), "no name is left");
  }

  @Example
  void theLastOfAChainTakesTheUnusedEntriesInFrontOfItAlong() {
    final Records records = new Records();
    final Names names = Names.getInstance(0);
    names.setName("Aa", records.writer);
    names.setName("BB", records.writer);
    names.setName("C#", records.writer);
    names.removeName(2112, records.writer);
    names.removeName(2113, records.writer);
    assertEquals(6, records.stored.size());
    names.removeName(2114, records.writer);
    assertEquals(0, records.stored.size());
    assertNull(names.getName(2112));
    assertFalse(names.liveEntryNodeKeys().iterator().hasNext());
  }

  /** A text of base-31 digits with this hash. */
  private static String named(final int hash) {
    // Two leading characters leave 32 bits free; every hash has a text of eight letters or fewer.
    final char[] text = new char[8];
    long rest = Integer.toUnsignedLong(hash);
    long base = 0;
    for (int i = 0; i < text.length; i++) {
      base = base * 31 + 'A';
    }
    rest = (rest - base) & 0xFFFF_FFFFL;
    for (int i = text.length - 1; i >= 0; i--) {
      text[i] = (char) ('A' + rest % 31);
      rest /= 31;
    }
    final String name = new String(text);
    assertEquals(hash, name.hashCode());
    return name;
  }
}
