package io.sirix.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Axis;
import io.sirix.api.NodeCursor;
import io.sirix.api.NodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.index.IndexType;
import io.sirix.node.Bytes;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.Node;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static io.sirix.access.trx.node.RollingHashOracle.assertStoredHashesEqualFullRehash;
import static io.sirix.access.trx.node.RollingHashOracle.ownHash;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-909 clauses 7 to 9: the hash of a record covers the text of its name, whatever key the name
 * has. "Aa", "BB" and "C#" have one Java string hash, so they get the same key or neighbouring
 * keys.
 */
final class NameInNodeHashTest {

  private static final String RESOURCE = "resource";
  private static final String[] COLLIDING = {"Aa", "BB", "C#"};

  @TempDir
  private Path directory;

  private record Difference(DiffType type, long newNodeKey, long oldNodeKey) {
  }

  private static final class Recorder implements DiffObserver {
    private final List<Difference> differences = new ArrayList<>();

    @Override
    public void diffListener(final DiffType diffType, final long newNodeKey, final long oldNodeKey,
        final DiffDepth depth) {
      if (diffType != DiffType.SAMEHASH && diffType != DiffType.SAME && diffType != DiffType.REPLACEDOLD) {
        differences.add(new Difference(diffType, newNodeKey, oldNodeKey));
      }
    }

    @Override
    public void diffDone() {
      // The collected verdicts are read after the diff returns.
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"\"v\"", "1", "1.5", "true", "null", "{}", "[]", "{\"x\":1}", "[1,{\"y\":2}]"})
  void aMemberThatGetsANameWithTheSameKeyIsADifference(final String value) {
    json(session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        load(trx, "{\"o\":{\"Aa\":" + value + "}}");
        final long member = member(trx, 0);
        final int key = trx.getNameKey();
        final LongArrayList before = hashesUpwards(trx, member);
        trx.setObjectKeyName("other");
        trx.setObjectKeyName("BB");
        assertEquals(key, trx.getNameKey(), "the case needs the key of the removed name");
        assertAllDiffer(before, hashesUpwards(trx, member));
        trx.commit();
        assertDifferences(session, 1, 2, 1);
      }
    });
  }

  /** The key 0 is a name's, and -1 is none's: a name with the hash -1 gets 0 as well. */
  @Test
  void aNameWithTheKeyZeroIsToldApart() {
    json(session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        load(trx, "{\"o\":{\"f5a5a608\":1}}");
        member(trx, 0);
        assertEquals(0, trx.getNameKey());
        trx.setObjectKeyName("other");
        trx.setObjectKeyName("creashaks organzine");
        assertEquals(0, trx.getNameKey());
        trx.commit();
        assertDifferences(session, 1, 2, 1);
      }
    });
  }

  @Test
  void aNameThatTakesAKeyTwoRevisionsLaterIsADifference() {
    json(session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        load(trx, "{\"o\":{\"Aa\":1}}");
        member(trx, 0);
        trx.setObjectKeyName("other");
        trx.commit();
        trx.setObjectKeyName("BB");
        trx.commit();
        assertDifferences(session, 1, 3, 1);
        assertDifferences(session, 1, 2, 1);
        assertDifferences(session, 2, 3, 1);
      }
    });
  }

  @Test
  void siblingsThatExchangeTheirNamesAndKeepTheirKeysAreTwoDifferences() {
    json(session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        load(trx, "{\"o\":{\"Aa\":1,\"BB\":1}}");
        final long first = member(trx, 0);
        final int firstKey = trx.getNameKey();
        final LongArrayList before = hashesUpwards(trx, trx.getParentKey());
        trx.moveTo(first);
        trx.setObjectKeyName("p");
        final long second = member(trx, 1);
        final int secondKey = trx.getNameKey();
        trx.setObjectKeyName("q");
        trx.moveTo(first);
        trx.setObjectKeyName("BB");
        assertEquals(firstKey, trx.getNameKey());
        trx.moveTo(second);
        trx.setObjectKeyName("Aa");
        assertEquals(secondKey, trx.getNameKey());
        assertAllDiffer(before, hashesUpwards(trx, trx.getParentKey()));
        trx.commit();
        assertDifferences(session, 1, 2, 2);
      }
    });
  }

  /** TXN-910 clause 8: the names are the former ones, their keys are exchanged. */
  @Test
  void aNameThatComesBackWithAnotherKeyIsNoDifference() {
    json(session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        load(trx, "{\"o\":{\"Aa\":1,\"BB\":{\"x\":2}}}");
        final long first = member(trx, 0);
        final int firstKey = trx.getNameKey();
        final long second = member(trx, 1);
        final int secondKey = trx.getNameKey();
        final LongArrayList before = hashesUpwards(trx, second);
        trx.setObjectKeyName("q");
        trx.moveTo(first);
        final long firstHash = trx.getHash();
        trx.setObjectKeyName("p");
        trx.moveTo(second);
        trx.setObjectKeyName("BB");
        assertEquals(firstKey, trx.getNameKey());
        trx.moveTo(first);
        trx.setObjectKeyName("Aa");
        assertEquals(secondKey, trx.getNameKey());
        assertEquals(firstHash, trx.getHash());
        assertEquals(before, hashesUpwards(trx, second));
        trx.commit();
        assertDifferences(session, 1, 2, 0);
      }
    });
  }

  static Stream<Arguments> xmlNames() {
    final QNm[][] pairs = {{new QNm("Aa"), new QNm("BB")}, {new QNm("urn:x", "Aa", "n"), new QNm("urn:x", "BB", "n")},
        {new QNm("urn:Aa", "p", "n"), new QNm("urn:BB", "p", "n")}};
    return Stream.of(NodeKind.ELEMENT, NodeKind.ATTRIBUTE)
                 .flatMap(kind -> Stream.of(pairs).map(pair -> Arguments.of(kind, pair[0], pair[1])));
  }

  @ParameterizedTest
  @MethodSource("xmlNames")
  void anXmlNameWithTheKeysOfARemovedOneIsADifference(final NodeKind kind, final QNm name, final QNm colliding) {
    xml(session -> {
      try (XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.insertElementAsFirstChild(new QNm("r"));
        if (kind == NodeKind.ELEMENT) {
          trx.insertElementAsFirstChild(name);
        } else {
          trx.insertAttribute(name, "v");
        }
        renameBothWays(session, trx, trx.getNodeKey(), name, colliding);
      }
    });
  }

  @Test
  void aProcessingInstructionWithTheKeyOfARemovedTargetIsADifference() {
    xml(session -> {
      try (XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.insertElementAsFirstChild(new QNm("r"));
        trx.insertPIAsFirstChild("Aa", "content");
        renameBothWays(session, trx, trx.getNodeKey(), new QNm("Aa"), new QNm("BB"));
      }
    });
  }

  /**
   * Elements, attributes and instructions have dictionaries of their own, in which one key is two
   * names.
   */
  @Test
  void aKeyThatIsTheSameNameInOneDictionaryCanBeAnotherNameInTheNext() {
    xml(session -> {
      try (XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.insertElementAsFirstChild(new QNm("Aa"));
        trx.insertAttribute(new QNm("Aa"), "v");
        final int key = trx.getLocalNameKey();
        trx.commit();
        trx.setName(new QNm("other"));
        trx.setName(new QNm("BB"));
        assertEquals(key, trx.getLocalNameKey());
        trx.moveToParent();
        assertEquals(key, trx.getLocalNameKey());
        trx.commit();
        assertOneXmlDifference(session);
      }
    });
  }

  @Test
  void aReaderTellsNamesWithOneKeyInTwoDictionariesApart() {
    xml(session -> {
      try (XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.insertElementAsFirstChild(new QNm("r"));
        trx.insertElementAsFirstChild(new QNm("Aa"));
        final int key = trx.getLocalNameKey();
        trx.insertAttribute(new QNm("BB"), "v");
        assertEquals(key, trx.getLocalNameKey());
        final long attribute = trx.getNodeKey();
        final long hash = trx.getHash();
        trx.moveToParent();
        trx.insertPIAsFirstChild("BB", "content");
        final long instruction = trx.getNodeKey();
        final long instructionHash = trx.getHash();
        trx.insertElementAsRightSibling(new QNm("Aa"));
        trx.insertAttribute(new QNm("Aa"), "v");
        final long second = trx.getNodeKey();
        final long secondHash = trx.getHash();
        trx.commit();
        try (XmlNodeReadOnlyTrx reader = session.beginNodeReadOnlyTrx()) {
          for (int round = 0; round < 2; round++) {
            assertHash(hash, reader, attribute);
            assertHash(instructionHash, reader, instruction);
            assertHash(secondHash, reader, second);
          }
        }
      }
    });
  }

  private static void assertHash(final long expected, final XmlNodeReadOnlyTrx reader, final long node) {
    assertTrue(reader.moveTo(node));
    assertEquals(expected, reader.getHash());
  }

  static Stream<Arguments> namesWithAPartMore() {
    final QNm plain = new QNm("n");
    final QNm defaulted = new QNm("urn:x", "", "n");
    final QNm prefixed = new QNm("urn:x", "p", "n");
    return Stream.of(Arguments.of(plain, defaulted), Arguments.of(defaulted, prefixed), Arguments.of(plain, prefixed))
                 .flatMap(pair -> Stream.of(pair, Arguments.of(pair.get()[1], pair.get()[0])));
  }

  @ParameterizedTest
  @MethodSource("namesWithAPartMore")
  void aNameThatGetsOrLosesAPartIsADifference(final QNm name, final QNm later) {
    xml(session -> {
      try (XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.insertElementAsFirstChild(name);
        trx.commit();
        trx.setName(later);
        trx.commit();
        assertOneXmlDifference(session);
      }
    });
  }

  private static void assertOneXmlDifference(final XmlResourceSession session) {
    final List<Difference> full = diff(session, 1, 2, DiffOptimized.NO).differences;
    assertEquals(1, full.size(), full.toString());
    assertEquals(full, diff(session, 1, 2, DiffOptimized.HASHED).differences);
  }

  @Test
  void aNamespaceWithTheKeyOfARemovedPrefixIsADifference() {
    xml(session -> {
      try (XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.insertElementAsFirstChild(new QNm("r"));
        trx.insertNamespace(new QNm("urn:x", "Aa", ""));
        renameBothWays(session, trx, trx.getNodeKey(), new QNm("urn:x", "Aa", ""), new QNm("urn:x", "BB", ""));
      }
    });
  }

  private static void renameBothWays(final XmlResourceSession session, final XmlNodeTrx trx, final long node,
      final QNm name, final QNm colliding) {
    trx.commit();
    final var before = hashesUpwards(trx, node);
    final int[] keys = {trx.getLocalNameKey(), trx.getPrefixKey(), trx.getURIKey()};
    trx.setName(new QNm("urn:other", "o", "other"));
    trx.setName(colliding);
    assertEquals(List.of(keys[0], keys[1], keys[2]),
        List.of(trx.getLocalNameKey(), trx.getPrefixKey(), trx.getURIKey()), "the case needs equal keys");
    assertAllDiffer(before, hashesUpwards(trx, node));
    assertStoredHashesEqualFullRehash(trx.getStorageEngineWriter(), "renamed");
    trx.commit();
    final Recorder full = diff(session, 1, 2, DiffOptimized.NO);
    assertEquals(full.differences, diff(session, 1, 2, DiffOptimized.HASHED).differences);
    assertFalse(full.differences.isEmpty());
    trx.setName(new QNm("urn:other", "o", "other"));
    trx.setName(name);
    assertEquals(before, hashesUpwards(trx, node), "TXN-910 clause 8");
    trx.remove();
    assertStoredHashesEqualFullRehash(trx.getStorageEngineWriter(), "removed");
    trx.rollback();
  }

  static LongStream seeds() {
    return LongStream.range(0, 30);
  }

  /** Random renames, insertions, removals and moves of members that share three colliding names. */
  @ParameterizedTest
  @MethodSource("seeds")
  void hashesFollowCollidingJsonNames(final long seed) {
    final Random random = new Random(seed);
    final List<String> history = new ArrayList<>();
    json(session -> {
      try (JsonNodeTrx trx = session.beginNodeTrx()) {
        load(trx, "{\"o\":{\"Aa\":1,\"BB\":{\"C#\":true,\"Aa\":null}},\"p\":{\"C#\":[1],\"x\":\"t\"}}");
        for (int revision = 2; revision <= 8; revision++) {
          for (int edits = 1 + random.nextInt(4); edits > 0; edits--) {
            jsonEdit(trx, random, history);
            assertStoredHashesEqualFullRehash(trx.getStorageEngineWriter(), history.toString());
            assertAnswersEqualOwnHashes(trx, history.toString());
          }
          trx.commit();
        }
      }
      for (int older = 1; older < 8; older++) {
        for (int newer = older + 1; newer <= 8; newer++) {
          final List<Difference> full = diff(session, older, newer, DiffOptimized.NO).differences;
          assertEquals(full, diff(session, older, newer, DiffOptimized.HASHED).differences,
              older + " -> " + newer + ": " + history);
          assertEquals(jsonNames(session, older).equals(jsonNames(session, newer)), full.isEmpty(),
              older + " -> " + newer + ": " + history);
        }
      }
    });
  }

  private static void jsonEdit(final JsonNodeTrx trx, final Random random, final List<String> history) {
    final LongArrayList members = new LongArrayList();
    final LongArrayList objects = new LongArrayList();
    trx.moveToDocumentRoot();
    for (final Axis axis = new DescendantAxis(trx); axis.hasNext();) {
      final long key = axis.nextLong();
      if (trx.getKind().playsObjectKeyRole()) {
        members.add(key);
      }
      if (trx.isObject() || trx.getKind() == NodeKind.OBJECT_NAMED_OBJECT) {
        objects.add(key);
      }
    }
    final String name = random.nextInt(4) == 0
        ? "n" + random.nextInt(2)
        : COLLIDING[random.nextInt(COLLIDING.length)];
    final long object = objects.getLong(random.nextInt(objects.size()));
    final int choice = random.nextInt(4);
    if (members.isEmpty() || choice == 0) {
      trx.moveTo(object);
      if (!hasMember(trx, name)) {
        trx.moveTo(object);
        trx.insertObjectRecordAsFirstChild(name, new StringValue("v"));
        history.add("insert " + name + " into " + object);
      }
      return;
    }
    final long member = members.getLong(random.nextInt(members.size()));
    trx.moveTo(member);
    switch (choice) {
      case 1 -> {
        final long parent = trx.getParentKey();
        trx.moveTo(parent);
        if (!hasMember(trx, name)) {
          trx.moveTo(member);
          trx.setObjectKeyName(name);
          history.add("rename " + member + " to " + name);
        }
      }
      case 2 -> {
        if (members.size() > 3) {
          trx.remove();
          history.add("remove " + member);
        }
      }
      default -> {
        final String own = trx.getName().getLocalName();
        if (!isBelow(trx, object, member)) {
          trx.moveTo(object);
          if (!hasMember(trx, own)) {
            trx.moveTo(object);
            trx.moveSubtreeToFirstChild(member);
            history.add("move " + member + " to " + object);
          }
        }
      }
    }
  }

  private static boolean hasMember(final JsonNodeTrx trx, final String name) {
    if (trx.moveToFirstChild()) {
      do {
        if (trx.getName().getLocalName().equals(name)) {
          return true;
        }
      } while (trx.moveToRightSibling());
    }
    return false;
  }

  private static boolean isBelow(final JsonNodeTrx trx, final long node, final long ancestor) {
    trx.moveTo(node);
    do {
      if (trx.getNodeKey() == ancestor) {
        return true;
      }
    } while (trx.moveToParent());
    return false;
  }

  /** Random renames, insertions, removals and moves of XML nodes whose names and prefixes collide. */
  @ParameterizedTest
  @MethodSource("seeds")
  void hashesFollowCollidingXmlNames(final long seed) {
    final Random random = new Random(seed);
    final List<String> history = new ArrayList<>();
    xml(session -> {
      try (XmlNodeTrx trx = session.beginNodeTrx()) {
        trx.insertSubtreeAsFirstChild(
            XmlShredder.createStringReader("<r><Aa BB=\"1\"><BB/><?Aa c?></Aa><BB Aa=\"2\">t</BB><Aa/></r>"),
            XmlNodeTrx.Commit.No);
        trx.commit();
        assertStoredHashesEqualFullRehash(trx.getStorageEngineWriter(), "import");
        for (int revision = 2; revision <= 8; revision++) {
          for (int edits = 1 + random.nextInt(4); edits > 0; edits--) {
            xmlEdit(trx, random, history);
            assertStoredHashesEqualFullRehash(trx.getStorageEngineWriter(), history.toString());
            assertAnswersEqualOwnHashes(trx, history.toString());
          }
          trx.commit();
        }
      }
      for (int older = 1; older < 8; older++) {
        for (int newer = older + 1; newer <= 8; newer++) {
          assertEquals(diff(session, older, newer, DiffOptimized.NO).differences,
              diff(session, older, newer, DiffOptimized.HASHED).differences, older + " -> " + newer + ": " + history);
        }
      }
    });
  }

  private static void xmlEdit(final XmlNodeTrx trx, final Random random, final List<String> history) {
    final LongArrayList elements = new LongArrayList();
    final LongArrayList named = new LongArrayList();
    trx.moveToDocumentRoot();
    for (final Axis axis = new DescendantAxis(trx); axis.hasNext();) {
      final long key = axis.nextLong();
      if (trx.getKind() == NodeKind.ELEMENT) {
        elements.add(key);
        named.add(key);
        for (int i = 0; i < trx.getAttributeCount(); i++) {
          named.add(trx.getAttributeKey(i));
        }
      } else if (trx.getKind() == NodeKind.PROCESSING_INSTRUCTION) {
        named.add(key);
      }
    }
    final String local = COLLIDING[random.nextInt(2)];
    // One namespace for each prefix, so that no declaration in scope contradicts another.
    final String prefix = COLLIDING[random.nextInt(2)];
    final long root = elements.getLong(0);
    final long element = elements.getLong(random.nextInt(elements.size()));
    final long node = named.getLong(random.nextInt(named.size()));
    switch (random.nextInt(6)) {
      case 0, 1 -> {
        trx.moveTo(node);
        if (trx.getKind() == NodeKind.PROCESSING_INSTRUCTION) {
          trx.setName(new QNm(local));
        } else if (trx.getKind() == NodeKind.ELEMENT) {
          trx.setName(random.nextBoolean()
              ? new QNm(local)
              : new QNm("urn:" + prefix, prefix, local));
        } else {
          trx.setName(new QNm("urn:" + prefix, prefix, "a" + node));
        }
        history.add("rename " + node);
      }
      case 2 -> {
        trx.moveTo(element);
        trx.insertElementAsFirstChild(new QNm(local));
        trx.insertAttribute(new QNm(COLLIDING[random.nextInt(2)]), "w");
        history.add("insert into " + element);
      }
      case 3 -> {
        trx.moveTo(element);
        trx.insertPIAsFirstChild(local, "d");
        history.add("instruction into " + element);
      }
      case 4 -> {
        if (node != root) {
          trx.moveTo(node);
          trx.remove();
          history.add("remove " + node);
        }
      }
      default -> {
        trx.moveTo(node);
        if (trx.getKind() != NodeKind.ATTRIBUTE && node != root) {
          trx.moveTo(element);
          boolean below = false;
          do {
            below |= trx.getNodeKey() == node;
          } while (trx.moveToParent());
          if (!below) {
            trx.moveTo(element);
            trx.moveSubtreeToFirstChild(node);
            history.add("move " + node + " to " + element);
          }
        }
      }
    }
  }

  /** What a transaction answers for a record that stores no hash has the name part in it. */
  private static <T extends NodeReadOnlyTrx & NodeCursor> void assertAnswersEqualOwnHashes(final T trx,
      final String context) {
    final long cursor = trx.getNodeKey();
    try (final var bytes = Bytes.elasticHeapByteBuffer()) {
      trx.moveToDocumentRoot();
      for (final Axis axis = new DescendantAxis(trx); axis.hasNext();) {
        final long key = axis.nextLong();
        final NodeKind kind = trx.getKind();
        if (kind.isFusedObjectNamed() || kind == NodeKind.PROCESSING_INSTRUCTION) {
          final Node node = trx.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1);
          assertEquals(ownHash(trx.getStorageEngineReader(), node, bytes), trx.getHash(), context);
        }
      }
    }
    trx.moveTo(cursor);
  }

  private static List<String> jsonNames(final JsonResourceSession session, final int revision) {
    final List<String> nodes = new ArrayList<>();
    try (JsonNodeReadOnlyTrx trx = session.beginNodeReadOnlyTrx(revision)) {
      for (final Axis axis = new DescendantAxis(trx); axis.hasNext();) {
        nodes.add(axis.nextLong() + " " + trx.getParentKey() + " " + trx.getKind() + " " + trx.getName());
      }
    }
    return nodes;
  }

  private static void load(final JsonNodeTrx trx, final String json) {
    trx.insertSubtreeAsFirstChild(JsonShredder.createStringReader(json), JsonNodeTrx.Commit.NO);
    trx.commit();
  }

  /** Moves to a member of the object that the first member of the document holds. */
  private static long member(final JsonNodeTrx trx, final int position) {
    trx.moveToDocumentRoot();
    trx.moveToFirstChild();
    trx.moveToFirstChild();
    trx.moveToFirstChild();
    for (int i = 0; i < position; i++) {
      assertTrue(trx.moveToRightSibling());
    }
    return trx.getNodeKey();
  }

  private static <T extends NodeReadOnlyTrx & NodeCursor> LongArrayList hashesUpwards(final T trx, final long node) {
    final LongArrayList hashes = new LongArrayList();
    trx.moveTo(node);
    do {
      hashes.add(trx.getHash());
    } while (trx.moveToParent());
    trx.moveTo(node);
    return hashes;
  }

  private static void assertAllDiffer(final LongArrayList before, final LongArrayList after) {
    assertEquals(before.size(), after.size());
    for (int i = 0; i < before.size(); i++) {
      assertNotEquals(before.getLong(i), after.getLong(i), "level " + i);
    }
  }

  private static void assertDifferences(final JsonResourceSession session, final int older, final int newer,
      final int expected) {
    final List<Difference> full = diff(session, older, newer, DiffOptimized.NO).differences;
    assertEquals(expected, full.size(), full.toString());
    assertEquals(full, diff(session, older, newer, DiffOptimized.HASHED).differences);
  }

  private static Recorder diff(final JsonResourceSession session, final int older, final int newer,
      final DiffOptimized optimized) {
    final Recorder recorder = new Recorder();
    DiffFactory.invokeJsonDiff(new DiffFactory.Builder<JsonNodeReadOnlyTrx, JsonNodeTrx>(session, newer, older,
        optimized, Set.of(recorder)).skipSubtrees(true));
    return recorder;
  }

  private static Recorder diff(final XmlResourceSession session, final int older, final int newer,
      final DiffOptimized optimized) {
    final Recorder recorder = new Recorder();
    DiffFactory.invokeFullXmlDiff(new DiffFactory.Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>(session, newer, older,
        optimized, Set.of(recorder)).skipSubtrees(true));
    return recorder;
  }

  private void json(final Consumer<JsonResourceSession> test) {
    final Path path = directory.resolve("json");
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openJsonDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(HashType.ROLLING).build());
      try (var session = database.beginResourceSession(RESOURCE)) {
        test.accept(session);
      }
    }
  }

  private void xml(final Consumer<XmlResourceSession> test) {
    final Path path = directory.resolve("xml");
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    try (var database = Databases.openXmlDatabase(path)) {
      database.createResource(ResourceConfiguration.newBuilder(RESOURCE).hashType(HashType.ROLLING).build());
      try (var session = database.beginResourceSession(RESOURCE)) {
        test.accept(session);
      }
    }
  }
}
