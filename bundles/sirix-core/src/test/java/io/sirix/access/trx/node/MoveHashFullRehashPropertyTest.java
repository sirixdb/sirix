package io.sirix.access.trx.node;

import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.index.IndexType;
import io.sirix.io.StorageType;
import io.sirix.node.Bytes;
import io.sirix.node.BytesOut;
import io.sirix.node.NodeKind;
import io.sirix.node.interfaces.DataRecord;
import io.sirix.node.interfaces.Node;
import io.sirix.node.interfaces.StructNode;
import io.sirix.node.xml.ElementNode;
import io.sirix.service.json.shredder.JsonShredder;
import io.sirix.service.xml.shredder.XmlShredder;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.LongFunction;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-910 clause 3 as a property: after every move of a ROLLING resource, the stored hash of every
 * record equals a rehash of the whole document from scratch (TXN-909 clause 1: a record's own hash
 * of its present fields plus 77081 times the hash of each child, attributes and namespaces
 * included).
 *
 * <p>
 * The rehash is the oracle: it reads no stored hash except to compare it, so it does not depend on
 * how a move maintains hashes. The documents are deeper than the moves reach, so that records above
 * the lowest common ancestor of the old and the new parent exist in every case, and they are
 * changed by moves only.
 *
 * <p>
 * A JSON import stores exact hashes. An XML import does not replace the own hashes of the records
 * it links (TXN-909's note), and a move keeps that difference record by record. The XML cases
 * therefore store the rehash in every record once after the import: from a document without a
 * difference, every move must lead to a document without one.
 */
final class MoveHashFullRehashPropertyTest {

  private static final String RESOURCE = "resource";

  private static final long PRIME = 77081L;

  private static final int MOVES = 24;

  private static final String XML = "<r><d1><d2><d3>" + "<p><a>one</a><!--c1--><b id=\"1\"><x/>two</b><?pi v?><e/></p>"
      + "<q><f/><!--c2--><g xmlns:z=\"urn:z\" z:att=\"2\"><h>three</h></g></q>" + "<m><n1/><n2>mid</n2><n3/></m>"
      + "</d3></d2></d1><s><t>four</t><u/></s><w>left<k/>right</w></r>";

  private static final String JSON =
      "{\"r\":{\"d1\":{\"d2\":{" + "\"p\":{\"a\":1,\"b\":[10,[20,21],{\"x\":true}],\"c\":\"s\",\"e\":{}},"
          + "\"q\":{\"f\":null,\"g\":[[1],[2,3],4]}," + "\"m\":{\"n1\":1,\"n2\":\"mid\",\"n3\":[]}}},"
          + "\"s\":{\"t\":[5,6],\"u\":{}}}}";

  @TempDir
  private Path directory;

  private enum Position {
    FIRST_CHILD, RIGHT_SIBLING, LEFT_SIBLING
  }

  /** The records of a document in document order, with what a move generator needs to know. */
  private static final class Nodes {
    private final LongArrayList keys = new LongArrayList();
    private final List<NodeKind> kinds = new ArrayList<>();
    private final Long2LongOpenHashMap parents = new Long2LongOpenHashMap();
    private final List<NodeKind> parentKinds = new ArrayList<>();

    Nodes(final NodeCursor cursor) {
      parents.defaultReturnValue(-1);
      cursor.moveToDocumentRoot();
      for (final var axis = new DescendantAxis(cursor); axis.hasNext();) {
        final long key = axis.nextLong();
        keys.add(key);
        kinds.add(cursor.getKind());
        parents.put(key, cursor.getParentKey());
        parentKinds.add(cursor.getParentKind());
      }
    }

    int size() {
      return keys.size();
    }

    /** {@code true} if {@code key} is {@code ancestor} or lies below it. */
    boolean isInSubtree(final long key, final long ancestor) {
      for (long current = key; current >= 0; current = parents.get(current)) {
        if (current == ancestor) {
          return true;
        }
      }
      return false;
    }
  }

  static LongStream seeds() {
    return LongStream.range(0, 30);
  }

  // ------------------------------------------------------------------ the oracle

  /**
   * Rehashes the document from its records and collects every record whose stored hash differs.
   *
   * @param records the record source of a transaction
   * @param context what led to this state, for the failure message
   */
  private static void assertStoredHashesEqualFullRehash(final LongFunction<DataRecord> records, final String context) {
    final List<String> mismatches = new ArrayList<>();
    try (final BytesOut<?> bytes = Bytes.elasticHeapByteBuffer()) {
      rehash(records, 0L, bytes, mismatches, null);
    }
    assertEquals(List.of(), mismatches, "every stored hash must equal a full rehash; " + context);
  }

  private static long rehash(final LongFunction<DataRecord> records, final long key, final BytesOut<?> bytes,
      final List<String> mismatches, final Long2LongOpenHashMap rehashes) {
    final DataRecord record = records.apply(key);
    // Read everything of one record before the next read: records may be shared views.
    final Node node = (Node) record;
    final NodeKind kind = node.getKind();
    final long stored = node.getHash();
    long rehashed = node.computeHash(bytes);
    final LongArrayList children = new LongArrayList();
    if (record instanceof ElementNode element) {
      for (int i = 0, count = element.getAttributeCount(); i < count; i++) {
        children.add(element.getAttributeKey(i));
      }
      for (int i = 0, count = element.getNamespaceCount(); i < count; i++) {
        children.add(element.getNamespaceKey(i));
      }
    }
    long child = record instanceof StructNode struct
        ? struct.getFirstChildKey()
        : -1;
    while (child != -1) {
      children.add(child);
      child = ((StructNode) records.apply(child)).getRightSiblingKey();
    }
    for (int i = 0; i < children.size(); i++) {
      rehashed += PRIME * rehash(records, children.getLong(i), bytes, mismatches, rehashes);
    }
    if (rehashed != stored) {
      mismatches.add(kind + " " + key + ": stored " + stored + ", rehashed " + rehashed);
      if (rehashes != null) {
        rehashes.put(key, rehashed);
      }
    }
    return rehashed;
  }

  /**
   * Stores the rehash in every record of an imported XML document whose stored hash differs from it,
   * and checks that none differs afterwards.
   */
  private static void storeFullRehash(final XmlNodeTrx writer) {
    final Long2LongOpenHashMap rehashes = new Long2LongOpenHashMap();
    try (final BytesOut<?> bytes = Bytes.elasticHeapByteBuffer()) {
      rehash(records(writer), 0L, bytes, new ArrayList<>(), rehashes);
    }
    for (final var entry : rehashes.long2LongEntrySet()) {
      final Node node =
          writer.getStorageEngineWriter().prepareRecordForModification(entry.getLongKey(), IndexType.DOCUMENT, -1);
      node.setHash(entry.getLongValue());
    }
    writer.moveToDocumentRoot();
    assertStoredHashesEqualFullRehash(records(writer), "after the import and the stored rehash");
  }

  private static LongFunction<DataRecord> records(final XmlNodeTrx writer) {
    return key -> writer.getStorageEngineWriter().getRecord(key, IndexType.DOCUMENT, -1);
  }

  private static LongFunction<DataRecord> records(final JsonNodeTrx writer) {
    return key -> writer.getStorageEngineWriter().getRecord(key, IndexType.DOCUMENT, -1);
  }

  // ------------------------------------------------------------------ XML

  static Stream<Arguments> xmlMoves() {
    return Stream.of(
        // The lowest common ancestor of the old and the new parent is the root element.
        Arguments.of("from a deep branch to a shallow one below the root element", "e:x", Position.FIRST_CHILD, "e:u"),
        Arguments.of("from a shallow branch to a deep one below the root element", "e:u", Position.RIGHT_SIBLING,
            "e:x"),
        Arguments.of("a subtree between two branches of the root element", "e:t", Position.FIRST_CHILD, "e:h"),
        Arguments.of("a direct child of the root element into a deep branch", "e:s", Position.RIGHT_SIBLING, "e:f"),
        Arguments.of("a deep record to a direct child of the root element", "e:a", Position.RIGHT_SIBLING, "e:s"),
        // Around the moved record's former position.
        Arguments.of("to the first position of its own parent", "e:b", Position.FIRST_CHILD, "e:p"),
        Arguments.of("already the first child", "e:a", Position.FIRST_CHILD, "e:p"),
        Arguments.of("already the right sibling", "c:c1", Position.RIGHT_SIBLING, "e:a"),
        Arguments.of("already the left sibling", "e:a", Position.LEFT_SIBLING, "c:c1"),
        Arguments.of("behind its former right sibling", "e:n1", Position.RIGHT_SIBLING, "e:n2"),
        Arguments.of("into its former right sibling", "e:n1", Position.FIRST_CHILD, "e:n2"),
        Arguments.of("below a child of its former right sibling", "e:p", Position.FIRST_CHILD, "e:g"),
        Arguments.of("into its former left sibling", "e:n2", Position.FIRST_CHILD, "e:n1"),
        Arguments.of("before its former left sibling", "e:n2", Position.LEFT_SIBLING, "e:n1"),
        Arguments.of("right of its own parent", "e:a", Position.RIGHT_SIBLING, "e:p"),
        Arguments.of("left of its own parent", "e:a", Position.LEFT_SIBLING, "e:p"),
        Arguments.of("left of its own parent, which has a left sibling", "e:f", Position.LEFT_SIBLING, "e:q"),
        Arguments.of("first child of its grandparent", "e:a", Position.FIRST_CHILD, "e:d3"),
        Arguments.of("right of a distant ancestor", "e:x", Position.RIGHT_SIBLING, "e:d1"),
        Arguments.of("left of a distant ancestor", "e:x", Position.LEFT_SIBLING, "e:d2"),
        Arguments.of("first child of a distant ancestor", "e:x", Position.FIRST_CHILD, "e:r"),
        // First and last children.
        Arguments.of("the first child becomes the last child", "e:n1", Position.RIGHT_SIBLING, "e:n3"),
        Arguments.of("the last child becomes the first child", "e:n3", Position.FIRST_CHILD, "e:m"),
        Arguments.of("the only child leaves its parent empty", "e:h", Position.RIGHT_SIBLING, "e:u"),
        Arguments.of("into an empty element", "e:a", Position.FIRST_CHILD, "e:e"),
        Arguments.of("behind the last child of another parent", "e:f", Position.RIGHT_SIBLING, "e:e"),
        Arguments.of("the last child to the first position of another parent", "e:e", Position.FIRST_CHILD, "e:q"),
        Arguments.of("the first child before the first child of another parent", "e:a", Position.LEFT_SIBLING, "e:f"),
        // Leaves and subtrees with attributes and namespaces.
        Arguments.of("a comment among its siblings", "c:c1", Position.RIGHT_SIBLING, "p:pi"),
        Arguments.of("a processing instruction to another parent", "p:pi", Position.FIRST_CHILD, "e:n3"),
        Arguments.of("an element with a namespace and an attribute", "e:g", Position.FIRST_CHILD, "e:s"),
        Arguments.of("an element with an attribute and children", "e:b", Position.RIGHT_SIBLING, "e:t"),
        Arguments.of("a text among records that are no texts", "t:mid", Position.RIGHT_SIBLING, "e:f"),
        Arguments.of("a text into an empty element", "t:four", Position.FIRST_CHILD, "e:e"),
        // Moves that merge two adjacent texts and remove one of them.
        Arguments.of("leaving two texts adjacent", "e:k", Position.FIRST_CHILD, "e:u"),
        Arguments.of("leaving two texts adjacent, behind the right one", "e:k", Position.RIGHT_SIBLING, "t:right"),
        Arguments.of("leaving two texts adjacent, before the left one", "e:k", Position.LEFT_SIBLING, "t:left"),
        Arguments.of("a text before a first child that is a text", "t:four", Position.FIRST_CHILD, "e:a"),
        Arguments.of("a text behind a text", "t:four", Position.RIGHT_SIBLING, "t:one"),
        Arguments.of("a text before a right sibling that is a text", "t:four", Position.RIGHT_SIBLING, "e:k"),
        Arguments.of("a text before a text", "t:four", Position.LEFT_SIBLING, "t:left"),
        Arguments.of("a text between a text and another record", "t:mid", Position.RIGHT_SIBLING, "t:two"));
  }

  @ParameterizedTest(name = "{0}: {1} {2} {3}")
  @MethodSource("xmlMoves")
  void xmlMoveKeepsEveryStoredHashEqualToAFullRehash(final String name, final String moved, final Position position,
      final String anchor) {
    try (final var database = xmlDatabase("case"); final var session = database.beginResourceSession(RESOURCE)) {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(XML), XmlNodeTrx.Commit.No);
        storeFullRehash(writer);
        final long movedKey = xmlKey(writer, moved);
        assertTrue(writer.moveTo(xmlKey(writer, anchor)));
        switch (position) {
          case FIRST_CHILD -> writer.moveSubtreeToFirstChild(movedKey);
          case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(movedKey);
          case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(movedKey);
        }
        assertStoredHashesEqualFullRehash(records(writer), name);
        writer.commit();
      }
      try (final var reader = session.beginNodeReadOnlyTrx()) {
        assertStoredHashesEqualFullRehash(key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
            name + ", committed");
      }
    }
  }

  @ParameterizedTest
  @MethodSource("seeds")
  void xmlRandomMovesKeepEveryStoredHashEqualToAFullRehash(final long seed) {
    final Random random = new Random(seed);
    final List<String> history = new ArrayList<>();
    final String document = randomXml(random);
    try (final var database = xmlDatabase("random" + seed);
        final var session = database.beginResourceSession(RESOURCE)) {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(document), XmlNodeTrx.Commit.No);
        storeFullRehash(writer);
        int moves = 0;
        for (int attempt = 0; attempt < MOVES * 20 && moves < MOVES; attempt++) {
          if (xmlMove(writer, random, history)) {
            moves++;
            assertStoredHashesEqualFullRehash(records(writer),
                "seed " + seed + ", document " + document + ", moves " + history);
          }
        }
        assertEquals(MOVES, moves, "the generator must find " + MOVES + " moves in " + document);
        writer.commit();
      }
      try (final var reader = session.beginNodeReadOnlyTrx()) {
        assertStoredHashesEqualFullRehash(key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
            "seed " + seed + ", committed, document " + document + ", moves " + history);
      }
    }
  }

  /** One random legal move; half of the anchors are taken from around the moved record. */
  private static boolean xmlMove(final XmlNodeTrx writer, final Random random, final List<String> history) {
    final Nodes nodes = new Nodes(writer);
    final long rootElement = nodes.keys.getLong(0);
    final long moved = nodes.keys.getLong(1 + random.nextInt(nodes.size() - 1));
    final long anchor = random.nextBoolean()
        ? nodes.keys.getLong(random.nextInt(nodes.size()))
        : nearby(writer, nodes, moved, random);
    if (anchor < 0 || nodes.isInSubtree(anchor, moved)) {
      return false;
    }
    final Position position = Position.values()[random.nextInt(3)];
    final NodeKind anchorKind = nodes.kinds.get(nodes.keys.indexOf(anchor));
    if (position == Position.FIRST_CHILD
        ? anchorKind != NodeKind.ELEMENT
        : anchor == rootElement) {
      return false;
    }
    assertTrue(writer.moveTo(anchor));
    switch (position) {
      case FIRST_CHILD -> writer.moveSubtreeToFirstChild(moved);
      case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(moved);
      case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(moved);
    }
    history.add(moved + " " + position + " " + anchor);
    return true;
  }

  /**
   * A record near the moved one: a sibling, a sibling's neighbour, the parent, an ancestor, or the
   * first or last child of the root element.
   */
  private static long nearby(final NodeCursor cursor, final Nodes nodes, final long moved, final Random random) {
    assertTrue(cursor.moveTo(moved));
    final int choice = random.nextInt(8);
    switch (choice) {
      case 0 -> cursor.moveToLeftSibling();
      case 1 -> cursor.moveToRightSibling();
      case 2 -> {
        cursor.moveToRightSibling();
        cursor.moveToRightSibling();
      }
      case 3 -> cursor.moveToParent();
      case 4 -> {
        cursor.moveToParent();
        cursor.moveToParent();
      }
      case 5 -> {
        for (int levels = 1 + random.nextInt(6); levels > 0; levels--) {
          cursor.moveToParent();
        }
      }
      case 6 -> {
        assertTrue(cursor.moveTo(nodes.keys.getLong(0)));
        cursor.moveToFirstChild();
      }
      default -> {
        assertTrue(cursor.moveTo(nodes.keys.getLong(0)));
        cursor.moveToLastChild();
      }
    }
    final long key = cursor.getNodeKey();
    // The document root is no anchor, and a step that did not move leaves the cursor on the record
    // itself.
    return key == 0 || key == moved
        ? -1
        : key;
  }

  /** A document whose root element holds a chain of containers above the records that move. */
  private static String randomXml(final Random random) {
    final StringBuilder document = new StringBuilder(2048).append("<r>");
    final int chain = 1 + random.nextInt(4);
    for (int i = 0; i < chain; i++) {
      document.append("<d").append(i).append('>');
    }
    final int[] budget = {30 + random.nextInt(30)};
    appendXmlChildren(document, random, 0, budget, 3 + random.nextInt(3));
    for (int i = chain - 1; i >= 0; i--) {
      document.append("</d").append(i).append('>');
    }
    appendXmlChildren(document, random, 2, budget, 1 + random.nextInt(3));
    return document.append("</r>").toString();
  }

  private static void appendXmlChildren(final StringBuilder document, final Random random, final int depth,
      final int[] budget, final int children) {
    boolean text = false;
    for (int i = 0; i < children && budget[0] > 0; i++) {
      budget[0]--;
      final int kind = random.nextInt(10);
      if (kind < 2 && !text) {
        // Two texts side by side would be one text for the parser.
        document.append("t").append(budget[0]);
        text = true;
        continue;
      }
      text = false;
      if (kind == 2) {
        document.append("<!--c").append(budget[0]).append("-->");
      } else if (kind == 3) {
        document.append("<?pi v").append(budget[0]).append("?>");
      } else {
        final String name = "e" + random.nextInt(4);
        document.append('<').append(name);
        if (random.nextInt(4) == 0) {
          document.append(" id=\"").append(budget[0]).append('"');
        }
        document.append('>');
        if (depth < 4) {
          appendXmlChildren(document, random, depth + 1, budget, random.nextInt(4));
        }
        document.append("</").append(name).append('>');
      }
    }
  }

  /**
   * Finds a record of {@link #XML}: {@code e:} an element by name, {@code t:} a text or {@code c:} a
   * comment by value, {@code p:} a processing instruction by target.
   */
  private static long xmlKey(final XmlNodeTrx writer, final String selector) {
    final NodeKind kind = switch (selector.charAt(0)) {
      case 'e' -> NodeKind.ELEMENT;
      case 't' -> NodeKind.TEXT;
      case 'c' -> NodeKind.COMMENT;
      case 'p' -> NodeKind.PROCESSING_INSTRUCTION;
      default -> throw new AssertionError(selector);
    };
    final String wanted = selector.substring(2);
    writer.moveToDocumentRoot();
    for (final var axis = new DescendantAxis(writer); axis.hasNext();) {
      final long key = axis.nextLong();
      if (writer.getKind() == kind && wanted.equals(kind == NodeKind.TEXT || kind == NodeKind.COMMENT
          ? writer.getValue()
          : writer.getName().getLocalName())) {
        return key;
      }
    }
    throw new AssertionError("no record " + selector);
  }

  // ------------------------------------------------------------------ JSON

  static Stream<Arguments> jsonMoves() {
    return Stream.of(
        // The lowest common ancestor of the old and the new parent is the outermost member.
        Arguments.of("a member from a deep object to a shallow one", "k:x", Position.FIRST_CHILD, "k:u"),
        Arguments.of("a member from a shallow object to a deep one", "k:u", Position.RIGHT_SIBLING, "k:x"),
        Arguments.of("an array item from a deep array to a shallow one", "i:b:0", Position.RIGHT_SIBLING, "i:t:1"),
        Arguments.of("a direct child of the outermost member into a deep object", "k:s", Position.RIGHT_SIBLING, "k:f"),
        // Around the moved record's former position.
        Arguments.of("to the first position of its own parent", "k:b", Position.FIRST_CHILD, "k:p"),
        Arguments.of("behind its former right sibling", "k:n1", Position.RIGHT_SIBLING, "k:n2"),
        Arguments.of("before its former left sibling", "k:n2", Position.LEFT_SIBLING, "k:n1"),
        Arguments.of("an array into its former right sibling", "i:g:0", Position.FIRST_CHILD, "i:g:1"),
        Arguments.of("an array into its former left sibling", "i:g:1", Position.FIRST_CHILD, "i:g:0"),
        Arguments.of("right of its own parent", "k:a", Position.RIGHT_SIBLING, "k:p"),
        Arguments.of("left of its own parent", "k:a", Position.LEFT_SIBLING, "k:p"),
        Arguments.of("first child of its grandparent", "k:a", Position.FIRST_CHILD, "k:d2"),
        Arguments.of("right of a distant ancestor", "k:x", Position.RIGHT_SIBLING, "k:d1"),
        // First and last children.
        Arguments.of("the first member becomes the last member", "k:n1", Position.RIGHT_SIBLING, "k:n3"),
        Arguments.of("the last member becomes the first member", "k:n3", Position.FIRST_CHILD, "k:m"),
        Arguments.of("the only member leaves its object empty", "k:x", Position.RIGHT_SIBLING, "k:t"),
        Arguments.of("a member into an empty object", "k:a", Position.FIRST_CHILD, "k:e"),
        Arguments.of("an item into an empty array", "i:t:0", Position.FIRST_CHILD, "k:n3"),
        Arguments.of("the last item becomes the first item", "i:g:2", Position.FIRST_CHILD, "k:g"),
        Arguments.of("the first item becomes the last item", "i:g:0", Position.RIGHT_SIBLING, "i:g:2"),
        Arguments.of("an item behind the last item of another array", "i:b:1", Position.RIGHT_SIBLING, "i:g:2"),
        Arguments.of("an object item to the first position of another array", "i:b:2", Position.FIRST_CHILD, "k:t"),
        Arguments.of("an item before the first item of another array", "i:g:1", Position.LEFT_SIBLING, "i:t:0"));
  }

  @ParameterizedTest(name = "{0}: {1} {2} {3}")
  @MethodSource("jsonMoves")
  void jsonMoveKeepsEveryStoredHashEqualToAFullRehash(final String name, final String moved, final Position position,
      final String anchor) {
    try (final var database = jsonDatabase("case"); final var session = database.beginResourceSession(RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(JSON), JsonNodeTrx.Commit.NO);
        assertStoredHashesEqualFullRehash(records(writer), "after the import");
        final long movedKey = jsonKey(writer, moved);
        assertTrue(writer.moveTo(jsonKey(writer, anchor)));
        switch (position) {
          case FIRST_CHILD -> writer.moveSubtreeToFirstChild(movedKey);
          case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(movedKey);
          case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(movedKey);
        }
        assertStoredHashesEqualFullRehash(records(writer), name);
        writer.commit();
      }
      try (final var reader = session.beginNodeReadOnlyTrx()) {
        assertStoredHashesEqualFullRehash(key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
            name + ", committed");
      }
    }
  }

  @ParameterizedTest
  @MethodSource("seeds")
  void jsonRandomMovesKeepEveryStoredHashEqualToAFullRehash(final long seed) {
    final Random random = new Random(seed);
    final List<String> history = new ArrayList<>();
    final String document = randomJson(random);
    try (final var database = jsonDatabase("random" + seed);
        final var session = database.beginResourceSession(RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(document), JsonNodeTrx.Commit.NO);
        assertStoredHashesEqualFullRehash(records(writer), "after the import of " + document);
        int moves = 0;
        for (int attempt = 0; attempt < MOVES * 40 && moves < MOVES; attempt++) {
          if (jsonMove(writer, random, history)) {
            moves++;
            assertStoredHashesEqualFullRehash(records(writer),
                "seed " + seed + ", document " + document + ", moves " + history);
          }
        }
        assertEquals(MOVES, moves, "the generator must find " + MOVES + " moves in " + document);
        writer.commit();
      }
      try (final var reader = session.beginNodeReadOnlyTrx()) {
        assertStoredHashesEqualFullRehash(key -> reader.getStorageEngineReader().getRecord(key, IndexType.DOCUMENT, -1),
            "seed " + seed + ", committed, document " + document + ", moves " + history);
      }
    }
  }

  private static boolean isArray(final NodeKind kind) {
    return kind == NodeKind.ARRAY || kind == NodeKind.OBJECT_NAMED_ARRAY;
  }

  private static boolean isObject(final NodeKind kind) {
    return kind == NodeKind.OBJECT || kind == NodeKind.OBJECT_NAMED_OBJECT;
  }

  private static boolean isMember(final NodeKind kind) {
    return switch (kind) {
      case OBJECT_NAMED_OBJECT, OBJECT_NAMED_ARRAY, OBJECT_NAMED_STRING, OBJECT_NAMED_NUMBER, OBJECT_NAMED_BOOLEAN,
          OBJECT_NAMED_NULL ->
        true;
      default -> false;
    };
  }

  /** One random legal move: a member goes into an object, any other record into an array. */
  private static boolean jsonMove(final JsonNodeTrx writer, final Random random, final List<String> history) {
    final Nodes nodes = new Nodes(writer);
    final int movedIndex = 1 + random.nextInt(nodes.size() - 1);
    final long moved = nodes.keys.getLong(movedIndex);
    final boolean member = isMember(nodes.kinds.get(movedIndex));
    final long anchor = random.nextBoolean()
        ? nodes.keys.getLong(random.nextInt(nodes.size()))
        : nearby(writer, nodes, moved, random);
    if (anchor < 0 || nodes.isInSubtree(anchor, moved)) {
      return false;
    }
    final int anchorIndex = nodes.keys.indexOf(anchor);
    final NodeKind anchorKind = nodes.kinds.get(anchorIndex);
    final Position position = Position.values()[random.nextInt(3)];
    final boolean fits;
    if (position == Position.FIRST_CHILD) {
      fits = member
          ? isObject(anchorKind)
          : isArray(anchorKind);
    } else {
      fits = anchorIndex > 0 && (member
          ? isMember(anchorKind)
          : isArray(nodes.parentKinds.get(anchorIndex)));
    }
    if (!fits) {
      return false;
    }
    assertTrue(writer.moveTo(anchor));
    switch (position) {
      case FIRST_CHILD -> writer.moveSubtreeToFirstChild(moved);
      case RIGHT_SIBLING -> writer.moveSubtreeToRightSibling(moved);
      case LEFT_SIBLING -> writer.moveSubtreeToLeftSibling(moved);
    }
    history.add(moved + " " + position + " " + anchor);
    return true;
  }

  /** An object whose first member holds a chain of objects above the records that move. */
  private static String randomJson(final Random random) {
    final StringBuilder document = new StringBuilder(2048).append('{');
    final int chain = 1 + random.nextInt(4);
    final int[] budget = {30 + random.nextInt(30)};
    for (int i = 0; i < chain; i++) {
      document.append("\"d").append(i).append("\":{");
    }
    appendJsonMembers(document, random, 0, budget, 3 + random.nextInt(3));
    for (int i = 0; i < chain; i++) {
      document.append('}');
    }
    document.append(',');
    appendJsonMembers(document, random, 2, budget, 1 + random.nextInt(3));
    return document.append('}').toString();
  }

  /** Member names are unique in the document, so a moved member never meets its own name. */
  private static void appendJsonMembers(final StringBuilder document, final Random random, final int depth,
      final int[] budget, final int members) {
    for (int i = 0; i < members; i++) {
      if (i > 0) {
        document.append(',');
      }
      document.append("\"k").append(budget[0]--).append("\":");
      appendJsonValue(document, random, depth, budget);
    }
  }

  private static void appendJsonValue(final StringBuilder document, final Random random, final int depth,
      final int[] budget) {
    final int kind = budget[0] > 0 && depth < 4
        ? random.nextInt(8)
        : 2 + random.nextInt(4);
    switch (kind) {
      case 0, 6 -> {
        document.append('{');
        appendJsonMembers(document, random, depth + 1, budget, random.nextInt(4));
        document.append('}');
      }
      case 1, 7 -> {
        document.append('[');
        for (int i = 0, items = random.nextInt(4); i < items; i++) {
          if (i > 0) {
            document.append(',');
          }
          budget[0]--;
          appendJsonValue(document, random, depth + 1, budget);
        }
        document.append(']');
      }
      case 2 -> document.append(budget[0]);
      case 3 -> document.append("\"s").append(budget[0]).append('"');
      case 4 -> document.append(random.nextBoolean());
      default -> document.append("null");
    }
  }

  /**
   * Finds a record of {@link #JSON}: {@code k:name} a member by name, {@code i:name:index} an item of
   * the array that the member holds.
   */
  private static long jsonKey(final JsonNodeTrx writer, final String selector) {
    final String[] parts = selector.split(":");
    writer.moveToDocumentRoot();
    for (final var axis = new DescendantAxis(writer); axis.hasNext();) {
      final long key = axis.nextLong();
      if (isMember(writer.getKind()) && parts[1].equals(writer.getName().getLocalName())) {
        if (parts[0].equals("k")) {
          return key;
        }
        assertTrue(writer.moveToFirstChild());
        for (int index = Integer.parseInt(parts[2]); index > 0; index--) {
          assertTrue(writer.moveToRightSibling());
        }
        return writer.getNodeKey();
      }
    }
    throw new AssertionError("no record " + selector);
  }

  // ------------------------------------------------------------------ databases

  private Database<XmlResourceSession> xmlDatabase(final String name) {
    final Path path = directory.resolve(name);
    Databases.createXmlDatabase(new DatabaseConfiguration(path));
    final var database = Databases.openXmlDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .hashKind(HashType.ROLLING)
                                                 .buildPathSummary(true)
                                                 .build());
    return database;
  }

  private Database<JsonResourceSession> jsonDatabase(final String name) {
    final Path path = directory.resolve(name);
    Databases.createJsonDatabase(new DatabaseConfiguration(path));
    final var database = Databases.openJsonDatabase(path);
    database.createResource(ResourceConfiguration.newBuilder(RESOURCE)
                                                 .storageType(StorageType.FILE_CHANNEL)
                                                 .hashKind(HashType.ROLLING)
                                                 .build());
    return database;
  }
}
