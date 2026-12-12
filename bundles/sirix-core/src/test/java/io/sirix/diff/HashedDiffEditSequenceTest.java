package io.sirix.diff;

import io.brackit.query.atomic.QNm;
import io.sirix.access.DatabaseConfiguration;
import io.sirix.access.Databases;
import io.sirix.access.ResourceConfiguration;
import io.sirix.access.trx.node.HashType;
import io.sirix.access.trx.node.json.JsonStructuralHashInvariantTest;
import io.sirix.access.trx.node.json.objectvalue.StringValue;
import io.sirix.api.Database;
import io.sirix.api.NodeCursor;
import io.sirix.api.json.JsonNodeReadOnlyTrx;
import io.sirix.api.json.JsonNodeTrx;
import io.sirix.api.json.JsonResourceSession;
import io.sirix.api.xml.XmlNodeReadOnlyTrx;
import io.sirix.api.xml.XmlNodeTrx;
import io.sirix.api.xml.XmlResourceSession;
import io.sirix.axis.DescendantAxis;
import io.sirix.diff.DiffFactory.DiffOptimized;
import io.sirix.diff.DiffFactory.DiffType;
import io.sirix.diff.algorithm.fmse.DefaultNodeComparisonFactory;
import io.sirix.diff.algorithm.fmse.FMSE;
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
import io.sirix.service.xml.serialize.XmlSerializer;
import io.sirix.service.xml.shredder.XmlShredder;
import it.unimi.dsi.fastutil.longs.Long2LongMap;
import it.unimi.dsi.fastutil.longs.Long2LongOpenHashMap;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TXN-909 and TXN-910 under random edit histories: moves to every position and across parents,
 * renames, value updates, inserts and removals, several per revision and over several revisions.
 *
 * <p>
 * Two oracles. The hashed diff of every revision pair must report exactly the differences of the
 * full comparison: an edit that left the hash of an ancestor unchanged would be skipped. And the
 * stored hashes must stay what the write path defines them to be: for JSON every stored hash equals
 * a fresh recomputation from the record and its children after every edit; for XML, whose inserts
 * and removals do not refresh own hashes, a move or a rename must change no record's difference
 * between its stored hash and that recomputation.
 *
 * <p>
 * The FMSE import is the caller that moves, renames, inserts and removes without anyone naming the
 * operations: it turns the stored document into a given one. What it changed must be reported too.
 */
final class HashedDiffEditSequenceTest {

  private static final String RESOURCE = "resource";

  private static final long PRIME = 77081L;

  private static final int REVISIONS = 6;

  private static final String XML = "<root><a><b>one</b><c>two</c>x<!--k--><?t p?></a>"
      + "<d att=\"v\">three<e/>four</d><f><g/><h>five</h>six<i/>seven</f></root>";

  /** The FMSE import inserts elements and texts only, so its document holds no other leaf kind. */
  private static final String FMSE_XML =
      "<root><a><b>one</b><c>two</c>x</a>" + "<d att=\"v\">three<e/>four</d><f><g/><h>five</h>six<i/>seven</f></root>";

  private static final String JSON = "{\"a\":[1,\"x\",true,null,{\"k\":1},[2,3],\"y\",8],"
      + "\"b\":{\"c\":\"y\",\"d\":[4,5,6],\"e\":{\"f\":null,\"h\":false}},\"g\":7}";

  @TempDir
  private Path directory;

  /** One reported difference; the unchanged verdicts SAME and SAMEHASH are not differences. */
  private record Difference(DiffType type, long newNodeKey, long oldNodeKey) {
  }

  private static final class Recorder implements DiffObserver {
    private final List<Difference> differences = new ArrayList<>();
    private int sameHashes;

    @Override
    public void diffListener(final DiffType diffType, final long newNodeKey, final long oldNodeKey,
        final DiffDepth depth) {
      if (diffType == DiffType.SAMEHASH) {
        sameHashes++;
      } else if (diffType != DiffType.SAME && diffType != DiffType.REPLACEDOLD) {
        differences.add(new Difference(diffType, newNodeKey, oldNodeKey));
      }
    }

    @Override
    public void diffDone() {}
  }

  /** The structural records below the document root, in document order. */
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
    return LongStream.range(0, 40);
  }

  // ------------------------------------------------------------------ XML

  @ParameterizedTest
  @MethodSource("seeds")
  void xmlHashedDiffReportsEveryEditAndMovesKeepStoredHashesExact(final long seed) {
    final Random random = new Random(seed);
    final List<String> history = new ArrayList<>();
    try (final var database = xmlDatabase("xml" + seed); final var session = database.beginResourceSession(RESOURCE)) {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(XML), XmlNodeTrx.Commit.No);
        writer.commit();
        int step = 0;
        for (int revision = 2; revision <= REVISIONS; revision++) {
          for (int edits = 1 + random.nextInt(3); edits > 0; edits--) {
            xmlEdit(writer, random, ++step, history);
          }
          writer.commit();
        }
      }
      int sameHashes = 0;
      for (int oldRevision = 1; oldRevision < REVISIONS; oldRevision++) {
        for (int newRevision = oldRevision + 1; newRevision <= REVISIONS; newRevision++) {
          for (final boolean attributes : new boolean[] {true, false}) {
            final Recorder full = xmlDiff(session, newRevision, oldRevision, DiffOptimized.NO, attributes);
            final Recorder hashed = xmlDiff(session, newRevision, oldRevision, DiffOptimized.HASHED, attributes);
            assertEquals(0, full.sameHashes, "the full comparison must not take the hash shortcut");
            assertEquals(full.differences, hashed.differences,
                "seed " + seed + ", revisions " + oldRevision + " -> " + newRevision
                    + ": the hashed diff must report the differences of the full comparison; edits: " + history);
            sameHashes += hashed.sameHashes;
          }
        }
      }
      assertTrue(sameHashes > 0, "the hashed diff must take the hash shortcut at least once; edits: " + history);
    }
  }

  static Stream<Arguments> fmseTargets() {
    return Stream.of(
        Arguments.of("texts moved among their siblings",
            "<root><a><b>one</b>x<c>two</c></a><d att=\"v\">four<e/>three</d>"
                + "<f><g/>six<h>five</h><i/>seven</f></root>"),
        Arguments.of("elements reordered at two levels",
            "<root><f><g/><h>five</h>six<i/>seven</f><a><c>two</c><b>one</b>x</a>"
                + "<d att=\"v\">three<e/>four</d></root>"),
        Arguments.of("an element moved to another parent and its text changed",
            "<root><a><c>two</c>x</a><d att=\"v\">three<e/>four<b>ONE</b></d>"
                + "<f><h>five</h><g/>six<i/>seven</f></root>"),
        Arguments.of("a subtree removed, one inserted and a rename",
            "<root><a><b>one</b><c>two</c>x</a><j><k>new</k></j><f><g/><z>five</z>six<i/>seven</f></root>"));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("fmseTargets")
  void hashedDiffReportsWhatAnFmseImportChanged(final String name, final String target) {
    try (final var database = xmlDatabase("stored");
        final var session = database.beginResourceSession(RESOURCE);
        final var targetDatabase = xmlDatabase("target");
        final var targetSession = targetDatabase.beginResourceSession(RESOURCE)) {
      try (final XmlNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(FMSE_XML), XmlNodeTrx.Commit.No);
        writer.commit();
      }
      try (final XmlNodeTrx writer = targetSession.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(XmlShredder.createStringReader(target), XmlNodeTrx.Commit.No);
        writer.commit();
      }
      // Closing the import commits revision 2 of the stored document.
      try (final XmlNodeTrx writer = session.beginNodeTrx();
          final XmlNodeReadOnlyTrx reader = targetSession.beginNodeReadOnlyTrx();
          final FMSE fmse = FMSE.createInstance(new DefaultNodeComparisonFactory())) {
        fmse.diff(writer, reader);
      }
      assertEquals(serialize(targetSession, 1), serialize(session, 2), "the import must produce the given document");

      for (final boolean attributes : new boolean[] {true, false}) {
        final Recorder full = xmlDiff(session, 2, 1, DiffOptimized.NO, attributes);
        final Recorder hashed = xmlDiff(session, 2, 1, DiffOptimized.HASHED, attributes);
        assertFalse(full.differences.isEmpty(), "the import must have changed the document");
        assertEquals(full.differences, hashed.differences,
            name + ": the hashed diff must report the differences of the full comparison");
      }
    }
  }

  private static String serialize(final XmlResourceSession session, final int revision) {
    final ByteArrayOutputStream out = new ByteArrayOutputStream();
    XmlSerializer.newBuilder(session, out, revision).build().call();
    return out.toString(StandardCharsets.UTF_8);
  }

  private static void xmlEdit(final XmlNodeTrx writer, final Random random, final int step,
      final List<String> history) {
    final Nodes nodes = new Nodes(writer);
    final long rootElement = nodes.keys.getLong(0);
    final int choice = random.nextInt(10);
    if (choice < 5) {
      xmlMove(writer, random, nodes, rootElement, history);
    } else if (choice == 5) {
      final int index = pick(random, nodes, 0, NodeKind.ELEMENT);
      assertTrue(writer.moveTo(nodes.keys.getLong(index)));
      final Long2LongMap before = xmlStoredMinusRecomputed(writer);
      writer.setName(new QNm("n" + step));
      history.add("rename " + nodes.keys.getLong(index));
      assertEquals(before, xmlStoredMinusRecomputed(writer), "a rename must replace own hashes only: " + history);
    } else if (choice == 6) {
      final int index = pick(random, nodes, 1, NodeKind.TEXT, NodeKind.COMMENT);
      if (index >= 0) {
        assertTrue(writer.moveTo(nodes.keys.getLong(index)));
        writer.setValue("v" + step);
        history.add("value " + nodes.keys.getLong(index));
      }
    } else if (choice == 7) {
      final int index = random.nextInt(nodes.size());
      assertTrue(writer.moveTo(nodes.keys.getLong(index)));
      final boolean element = nodes.kinds.get(index) == NodeKind.ELEMENT;
      switch (random.nextInt(4)) {
        case 0 -> {
          if (element) {
            writer.insertElementAsFirstChild(new QNm("i" + step));
          }
        }
        case 1 -> {
          if (index > 0) {
            writer.insertElementAsRightSibling(new QNm("i" + step));
          }
        }
        case 2 -> {
          if (index > 0 && element) {
            writer.insertTextAsLeftSibling("t" + step);
          }
        }
        default -> {
          if (index > 0) {
            writer.insertCommentAsLeftSibling("c" + step);
          }
        }
      }
      history.add("insert at " + nodes.keys.getLong(index));
    } else if (nodes.size() > 4) {
      final int index = 1 + random.nextInt(nodes.size() - 1);
      assertTrue(writer.moveTo(nodes.keys.getLong(index)));
      writer.remove();
      history.add("remove " + nodes.keys.getLong(index));
    }
  }

  private static void xmlMove(final XmlNodeTrx writer, final Random random, final Nodes nodes, final long rootElement,
      final List<String> history) {
    if (nodes.size() < 3) {
      return;
    }
    final long moved = nodes.keys.getLong(1 + random.nextInt(nodes.size() - 1));
    final int anchorIndex = random.nextInt(nodes.size());
    final long anchor = nodes.keys.getLong(anchorIndex);
    if (nodes.isInSubtree(anchor, moved)) {
      return;
    }
    final int mode = random.nextInt(3);
    if (mode == 0 && nodes.kinds.get(anchorIndex) != NodeKind.ELEMENT || mode != 0 && anchor == rootElement) {
      return;
    }
    assertTrue(writer.moveTo(anchor));
    final Long2LongMap before = xmlStoredMinusRecomputed(writer);
    assertTrue(writer.moveTo(anchor));
    switch (mode) {
      case 0 -> writer.moveSubtreeToFirstChild(moved);
      case 1 -> writer.moveSubtreeToRightSibling(moved);
      default -> writer.moveSubtreeToLeftSibling(moved);
    }
    history.add("move " + moved + (mode == 0
        ? " first child of "
        : mode == 1
            ? " right of "
            : " left of ")
        + anchor);
    final Long2LongMap after = xmlStoredMinusRecomputed(writer);
    for (final Long2LongMap.Entry entry : after.long2LongEntrySet()) {
      assertEquals(before.get(entry.getLongKey()), entry.getLongValue(), "node " + entry.getLongKey()
          + ": a move must replace own hashes and keep the children's part of every stored hash: " + history);
    }
  }

  /**
   * For every record of the document, attributes and namespaces included: its stored hash minus its
   * own hash computed now minus {@code PRIME} times the stored hashes of its children.
   */
  private static Long2LongMap xmlStoredMinusRecomputed(final XmlNodeTrx writer) {
    final Long2LongOpenHashMap result = new Long2LongOpenHashMap();
    final LongArrayList pending = new LongArrayList();
    final LongArrayList children = new LongArrayList();
    pending.add(0L);
    try (final BytesOut<?> bytes = Bytes.elasticHeapByteBuffer()) {
      while (!pending.isEmpty()) {
        final long key = pending.removeLong(pending.size() - 1);
        // Read everything of one record before the next read: records may be shared views.
        final DataRecord record = writer.getStorageEngineWriter().getRecord(key, IndexType.DOCUMENT, -1);
        final Node node = (Node) record;
        long difference = node.getHash() - node.computeHash(bytes);
        children.clear();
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
        while (child >= 0) {
          children.add(child);
          final StructNode childNode = writer.getStorageEngineWriter().getRecord(child, IndexType.DOCUMENT, -1);
          child = childNode.getRightSiblingKey();
        }
        for (int i = 0; i < children.size(); i++) {
          final Node childNode = writer.getStorageEngineWriter().getRecord(children.getLong(i), IndexType.DOCUMENT, -1);
          difference -= PRIME * childNode.getHash();
        }
        result.put(key, difference);
        pending.addAll(children);
      }
    }
    return result;
  }

  private static Recorder xmlDiff(final XmlResourceSession session, final int newRevision, final int oldRevision,
      final DiffOptimized optimized, final boolean attributes) {
    final Recorder recorder = new Recorder();
    final var builder = new DiffFactory.Builder<XmlNodeReadOnlyTrx, XmlNodeTrx>(session, newRevision, oldRevision,
        optimized, Set.of(recorder)).isGUI(false).skipSubtrees(true);
    if (attributes) {
      DiffFactory.invokeFullXmlDiff(builder);
    } else {
      DiffFactory.invokeStructuralXmlDiff(builder);
    }
    return recorder;
  }

  // ------------------------------------------------------------------ JSON

  @ParameterizedTest
  @MethodSource("seeds")
  void jsonHashedDiffReportsEveryEditAndStoredHashesEqualARecomputation(final long seed) {
    final Random random = new Random(seed);
    final List<String> history = new ArrayList<>();
    try (final var database = jsonDatabase("json" + seed);
        final var session = database.beginResourceSession(RESOURCE)) {
      try (final JsonNodeTrx writer = session.beginNodeTrx()) {
        writer.insertSubtreeAsFirstChild(JsonShredder.createStringReader(JSON), JsonNodeTrx.Commit.NO);
        writer.commit();
        int step = 0;
        for (int revision = 2; revision <= REVISIONS; revision++) {
          for (int edits = 1 + random.nextInt(3); edits > 0; edits--) {
            jsonEdit(writer, random, ++step, history);
            JsonStructuralHashInvariantTest.assertGraph(writer, HashType.ROLLING);
          }
          writer.commit();
        }
      }
      int sameHashes = 0;
      for (int oldRevision = 1; oldRevision < REVISIONS; oldRevision++) {
        for (int newRevision = oldRevision + 1; newRevision <= REVISIONS; newRevision++) {
          final Recorder full = jsonDiff(session, newRevision, oldRevision, DiffOptimized.NO);
          final Recorder hashed = jsonDiff(session, newRevision, oldRevision, DiffOptimized.HASHED);
          assertEquals(0, full.sameHashes, "the full comparison must not take the hash shortcut");
          assertEquals(full.differences, hashed.differences,
              "seed " + seed + ", revisions " + oldRevision + " -> " + newRevision
                  + ": the hashed diff must report the differences of the full comparison; edits: " + history);
          sameHashes += hashed.sameHashes;
        }
      }
      for (int revision = 1; revision <= REVISIONS; revision++) {
        try (final var reader = session.beginNodeReadOnlyTrx(revision)) {
          JsonStructuralHashInvariantTest.assertGraph(reader, HashType.ROLLING);
        }
      }
      assertTrue(sameHashes > 0, "the hashed diff must take the hash shortcut at least once; edits: " + history);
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

  private static void jsonEdit(final JsonNodeTrx writer, final Random random, final int step,
      final List<String> history) {
    final Nodes nodes = new Nodes(writer);
    if (nodes.size() < 2) {
      return;
    }
    final int choice = random.nextInt(10);
    final int index = 1 + random.nextInt(nodes.size() - 1);
    final long key = nodes.keys.getLong(index);
    final NodeKind kind = nodes.kinds.get(index);
    if (choice < 5) {
      jsonMove(writer, random, nodes, index, history);
    } else if (choice == 5) {
      if (isMember(kind)) {
        assertTrue(writer.moveTo(key));
        writer.setObjectKeyName("r" + step);
        history.add("rename " + key);
      }
    } else if (choice == 6) {
      assertTrue(writer.moveTo(key));
      switch (kind) {
        case STRING_VALUE, OBJECT_NAMED_STRING -> writer.setStringValue("v" + step);
        case NUMBER_VALUE, OBJECT_NAMED_NUMBER -> writer.setNumberValue(1000 + step);
        case BOOLEAN_VALUE, OBJECT_NAMED_BOOLEAN -> writer.setBooleanValue(!writer.getBooleanValue());
        default -> {
          return;
        }
      }
      history.add("value " + key);
    } else if (choice == 7) {
      assertTrue(writer.moveTo(key));
      if (isArray(kind)) {
        if (random.nextBoolean()) {
          writer.insertStringValueAsFirstChild("i" + step);
        } else {
          writer.insertNumberValueAsLastChild(step);
        }
      } else if (isObject(kind)) {
        writer.insertObjectRecordAsFirstChild("i" + step, new StringValue("s" + step));
      } else if (isArray(nodes.parentKinds.get(index))) {
        if (random.nextBoolean()) {
          writer.insertNullValueAsLeftSibling();
        } else {
          writer.insertBooleanValueAsRightSibling(true);
        }
      } else {
        return;
      }
      history.add("insert at " + key);
    } else if (nodes.size() > 6) {
      assertTrue(writer.moveTo(key));
      writer.remove();
      history.add("remove " + key);
    }
  }

  private static void jsonMove(final JsonNodeTrx writer, final Random random, final Nodes nodes, final int movedIndex,
      final List<String> history) {
    final long moved = nodes.keys.getLong(movedIndex);
    final boolean member = isMember(nodes.kinds.get(movedIndex));
    final int anchorIndex = random.nextInt(nodes.size());
    final long anchor = nodes.keys.getLong(anchorIndex);
    if (nodes.isInSubtree(anchor, moved)) {
      return;
    }
    final NodeKind anchorKind = nodes.kinds.get(anchorIndex);
    final int mode = random.nextInt(3);
    final boolean fits;
    if (mode == 0) {
      fits = member
          ? isObject(anchorKind)
          : isArray(anchorKind);
    } else {
      fits = anchorIndex > 0 && (member
          ? isMember(anchorKind)
          : isArray(nodes.parentKinds.get(anchorIndex)));
    }
    if (!fits) {
      return;
    }
    assertTrue(writer.moveTo(anchor));
    switch (mode) {
      case 0 -> writer.moveSubtreeToFirstChild(moved);
      case 1 -> writer.moveSubtreeToRightSibling(moved);
      default -> writer.moveSubtreeToLeftSibling(moved);
    }
    history.add("move " + moved + " mode " + mode + " at " + anchor);
  }

  private static Recorder jsonDiff(final JsonResourceSession session, final int newRevision, final int oldRevision,
      final DiffOptimized optimized) {
    final Recorder recorder = new Recorder();
    DiffFactory.invokeJsonDiff(new DiffFactory.Builder<JsonNodeReadOnlyTrx, JsonNodeTrx>(session, newRevision,
        oldRevision, optimized, Set.of(recorder)).skipSubtrees(true));
    return recorder;
  }

  // ------------------------------------------------------------------ harness

  /** The index of a random node of one of {@code kinds} at or after {@code from}, or -1. */
  private static int pick(final Random random, final Nodes nodes, final int from, final NodeKind... kinds) {
    if (nodes.size() <= from) {
      return -1;
    }
    final int start = from + random.nextInt(nodes.size() - from);
    for (int offset = 0; offset < nodes.size() - from; offset++) {
      final int index = from + (start - from + offset) % (nodes.size() - from);
      for (final NodeKind kind : kinds) {
        if (nodes.kinds.get(index) == kind) {
          return index;
        }
      }
    }
    return -1;
  }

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
